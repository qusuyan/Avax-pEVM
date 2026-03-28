// Code generated - DO NOT EDIT.
// This file is a generated binding and any manual changes will be lost.

package contracts

import (
	"errors"
	"math/big"
	"strings"

	ethereum "github.com/ava-labs/libevm"
	"github.com/ava-labs/libevm/accounts/abi"
	"github.com/ava-labs/libevm/accounts/abi/bind"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/event"
)

// Reference imports to suppress errors if they are not otherwise used.
var (
	_ = errors.New
	_ = big.NewInt
	_ = strings.NewReader
	_ = ethereum.NotFound
	_ = bind.Bind
	_ = common.Big1
	_ = types.BloomLookup
	_ = event.NewSubscription
	_ = abi.ConvertType
)

// BenchmarkStorageMetaData contains all meta data concerning the BenchmarkStorage contract.
var BenchmarkStorageMetaData = &bind.MetaData{
	ABI: "[{\"inputs\":[{\"internalType\":\"uint256[]\",\"name\":\"slotIds\",\"type\":\"uint256[]\"},{\"internalType\":\"uint256\",\"name\":\"delta\",\"type\":\"uint256\"}],\"name\":\"incrementSlots\",\"outputs\":[],\"stateMutability\":\"payable\",\"type\":\"function\"},{\"inputs\":[{\"internalType\":\"uint256[]\",\"name\":\"slotIds\",\"type\":\"uint256[]\"}],\"name\":\"readSlots\",\"outputs\":[{\"internalType\":\"uint256\",\"name\":\"sum\",\"type\":\"uint256\"}],\"stateMutability\":\"payable\",\"type\":\"function\"},{\"inputs\":[{\"internalType\":\"uint256[]\",\"name\":\"slotIds\",\"type\":\"uint256[]\"},{\"internalType\":\"uint256\",\"name\":\"value\",\"type\":\"uint256\"}],\"name\":\"writeSlots\",\"outputs\":[],\"stateMutability\":\"payable\",\"type\":\"function\"}]",
	Bin: "0x6080604052348015600e575f5ffd5b506104038061001c5f395ff3fe608060405260043610610033575f3560e01c80632c36fca0146100375780636e3742541461005357806379f2ffc614610083575b5f5ffd5b610051600480360381019061004c919061024a565b61009f565b005b61006d600480360381019061006891906102a7565b610101565b60405161007a9190610301565b60405180910390f35b61009d6004803603810190610098919061024a565b61015d565b005b5f5f90505b838390508110156100fb57815f5f8686858181106100c5576100c461031a565b5b9050602002013581526020019081526020015f205f8282546100e79190610374565b9250508190555080806001019150506100a4565b50505050565b5f5f5f90505b83839050811015610156575f5f8585848181106101275761012661031a565b5b9050602002013581526020019081526020015f2054826101479190610374565b91508080600101915050610107565b5092915050565b5f5f90505b838390508110156101a857815f5f8686858181106101835761018261031a565b5b9050602002013581526020019081526020015f20819055508080600101915050610162565b50505050565b5f5ffd5b5f5ffd5b5f5ffd5b5f5ffd5b5f5ffd5b5f5f83601f8401126101d7576101d66101b6565b5b8235905067ffffffffffffffff8111156101f4576101f36101ba565b5b6020830191508360208202830111156102105761020f6101be565b5b9250929050565b5f819050919050565b61022981610217565b8114610233575f5ffd5b50565b5f8135905061024481610220565b92915050565b5f5f5f60408486031215610261576102606101ae565b5b5f84013567ffffffffffffffff81111561027e5761027d6101b2565b5b61028a868287016101c2565b9350935050602061029d86828701610236565b9150509250925092565b5f5f602083850312156102bd576102bc6101ae565b5b5f83013567ffffffffffffffff8111156102da576102d96101b2565b5b6102e6858286016101c2565b92509250509250929050565b6102fb81610217565b82525050565b5f6020820190506103145f8301846102f2565b92915050565b7f4e487b71000000000000000000000000000000000000000000000000000000005f52603260045260245ffd5b7f4e487b71000000000000000000000000000000000000000000000000000000005f52601160045260245ffd5b5f61037e82610217565b915061038983610217565b92508282019050808211156103a1576103a0610347565b5b9291505056fea26469706673582212207d85c1bd25c34b912be3da7490e1797664b284a77cb32f8d6b525135c7de12c764736f6c637828302e382e33352d646576656c6f702e323032362e332e32342b636f6d6d69742e62386362376333340059",
}

// BenchmarkStorageABI is the input ABI used to generate the binding from.
// Deprecated: Use BenchmarkStorageMetaData.ABI instead.
var BenchmarkStorageABI = BenchmarkStorageMetaData.ABI

// BenchmarkStorageBin is the compiled bytecode used for deploying new contracts.
// Deprecated: Use BenchmarkStorageMetaData.Bin instead.
var BenchmarkStorageBin = BenchmarkStorageMetaData.Bin

// DeployBenchmarkStorage deploys a new Ethereum contract, binding an instance of BenchmarkStorage to it.
func DeployBenchmarkStorage(auth *bind.TransactOpts, backend bind.ContractBackend) (common.Address, *types.Transaction, *BenchmarkStorage, error) {
	parsed, err := BenchmarkStorageMetaData.GetAbi()
	if err != nil {
		return common.Address{}, nil, nil, err
	}
	if parsed == nil {
		return common.Address{}, nil, nil, errors.New("GetABI returned nil")
	}

	address, tx, contract, err := bind.DeployContract(auth, *parsed, common.FromHex(BenchmarkStorageBin), backend)
	if err != nil {
		return common.Address{}, nil, nil, err
	}
	return address, tx, &BenchmarkStorage{BenchmarkStorageCaller: BenchmarkStorageCaller{contract: contract}, BenchmarkStorageTransactor: BenchmarkStorageTransactor{contract: contract}, BenchmarkStorageFilterer: BenchmarkStorageFilterer{contract: contract}}, nil
}

// BenchmarkStorage is an auto generated Go binding around an Ethereum contract.
type BenchmarkStorage struct {
	BenchmarkStorageCaller     // Read-only binding to the contract
	BenchmarkStorageTransactor // Write-only binding to the contract
	BenchmarkStorageFilterer   // Log filterer for contract events
}

// BenchmarkStorageCaller is an auto generated read-only Go binding around an Ethereum contract.
type BenchmarkStorageCaller struct {
	contract *bind.BoundContract // Generic contract wrapper for the low level calls
}

// BenchmarkStorageTransactor is an auto generated write-only Go binding around an Ethereum contract.
type BenchmarkStorageTransactor struct {
	contract *bind.BoundContract // Generic contract wrapper for the low level calls
}

// BenchmarkStorageFilterer is an auto generated log filtering Go binding around an Ethereum contract events.
type BenchmarkStorageFilterer struct {
	contract *bind.BoundContract // Generic contract wrapper for the low level calls
}

// BenchmarkStorageSession is an auto generated Go binding around an Ethereum contract,
// with pre-set call and transact options.
type BenchmarkStorageSession struct {
	Contract     *BenchmarkStorage // Generic contract binding to set the session for
	CallOpts     bind.CallOpts     // Call options to use throughout this session
	TransactOpts bind.TransactOpts // Transaction auth options to use throughout this session
}

// BenchmarkStorageCallerSession is an auto generated read-only Go binding around an Ethereum contract,
// with pre-set call options.
type BenchmarkStorageCallerSession struct {
	Contract *BenchmarkStorageCaller // Generic contract caller binding to set the session for
	CallOpts bind.CallOpts           // Call options to use throughout this session
}

// BenchmarkStorageTransactorSession is an auto generated write-only Go binding around an Ethereum contract,
// with pre-set transact options.
type BenchmarkStorageTransactorSession struct {
	Contract     *BenchmarkStorageTransactor // Generic contract transactor binding to set the session for
	TransactOpts bind.TransactOpts           // Transaction auth options to use throughout this session
}

// BenchmarkStorageRaw is an auto generated low-level Go binding around an Ethereum contract.
type BenchmarkStorageRaw struct {
	Contract *BenchmarkStorage // Generic contract binding to access the raw methods on
}

// BenchmarkStorageCallerRaw is an auto generated low-level read-only Go binding around an Ethereum contract.
type BenchmarkStorageCallerRaw struct {
	Contract *BenchmarkStorageCaller // Generic read-only contract binding to access the raw methods on
}

// BenchmarkStorageTransactorRaw is an auto generated low-level write-only Go binding around an Ethereum contract.
type BenchmarkStorageTransactorRaw struct {
	Contract *BenchmarkStorageTransactor // Generic write-only contract binding to access the raw methods on
}

// NewBenchmarkStorage creates a new instance of BenchmarkStorage, bound to a specific deployed contract.
func NewBenchmarkStorage(address common.Address, backend bind.ContractBackend) (*BenchmarkStorage, error) {
	contract, err := bindBenchmarkStorage(address, backend, backend, backend)
	if err != nil {
		return nil, err
	}
	return &BenchmarkStorage{BenchmarkStorageCaller: BenchmarkStorageCaller{contract: contract}, BenchmarkStorageTransactor: BenchmarkStorageTransactor{contract: contract}, BenchmarkStorageFilterer: BenchmarkStorageFilterer{contract: contract}}, nil
}

// NewBenchmarkStorageCaller creates a new read-only instance of BenchmarkStorage, bound to a specific deployed contract.
func NewBenchmarkStorageCaller(address common.Address, caller bind.ContractCaller) (*BenchmarkStorageCaller, error) {
	contract, err := bindBenchmarkStorage(address, caller, nil, nil)
	if err != nil {
		return nil, err
	}
	return &BenchmarkStorageCaller{contract: contract}, nil
}

// NewBenchmarkStorageTransactor creates a new write-only instance of BenchmarkStorage, bound to a specific deployed contract.
func NewBenchmarkStorageTransactor(address common.Address, transactor bind.ContractTransactor) (*BenchmarkStorageTransactor, error) {
	contract, err := bindBenchmarkStorage(address, nil, transactor, nil)
	if err != nil {
		return nil, err
	}
	return &BenchmarkStorageTransactor{contract: contract}, nil
}

// NewBenchmarkStorageFilterer creates a new log filterer instance of BenchmarkStorage, bound to a specific deployed contract.
func NewBenchmarkStorageFilterer(address common.Address, filterer bind.ContractFilterer) (*BenchmarkStorageFilterer, error) {
	contract, err := bindBenchmarkStorage(address, nil, nil, filterer)
	if err != nil {
		return nil, err
	}
	return &BenchmarkStorageFilterer{contract: contract}, nil
}

// bindBenchmarkStorage binds a generic wrapper to an already deployed contract.
func bindBenchmarkStorage(address common.Address, caller bind.ContractCaller, transactor bind.ContractTransactor, filterer bind.ContractFilterer) (*bind.BoundContract, error) {
	parsed, err := BenchmarkStorageMetaData.GetAbi()
	if err != nil {
		return nil, err
	}
	return bind.NewBoundContract(address, *parsed, caller, transactor, filterer), nil
}

// Call invokes the (constant) contract method with params as input values and
// sets the output to result. The result type might be a single field for simple
// returns, a slice of interfaces for anonymous returns and a struct for named
// returns.
func (_BenchmarkStorage *BenchmarkStorageRaw) Call(opts *bind.CallOpts, result *[]interface{}, method string, params ...interface{}) error {
	return _BenchmarkStorage.Contract.BenchmarkStorageCaller.contract.Call(opts, result, method, params...)
}

// Transfer initiates a plain transaction to move funds to the contract, calling
// its default method if one is available.
func (_BenchmarkStorage *BenchmarkStorageRaw) Transfer(opts *bind.TransactOpts) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.BenchmarkStorageTransactor.contract.Transfer(opts)
}

// Transact invokes the (paid) contract method with params as input values.
func (_BenchmarkStorage *BenchmarkStorageRaw) Transact(opts *bind.TransactOpts, method string, params ...interface{}) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.BenchmarkStorageTransactor.contract.Transact(opts, method, params...)
}

// Call invokes the (constant) contract method with params as input values and
// sets the output to result. The result type might be a single field for simple
// returns, a slice of interfaces for anonymous returns and a struct for named
// returns.
func (_BenchmarkStorage *BenchmarkStorageCallerRaw) Call(opts *bind.CallOpts, result *[]interface{}, method string, params ...interface{}) error {
	return _BenchmarkStorage.Contract.contract.Call(opts, result, method, params...)
}

// Transfer initiates a plain transaction to move funds to the contract, calling
// its default method if one is available.
func (_BenchmarkStorage *BenchmarkStorageTransactorRaw) Transfer(opts *bind.TransactOpts) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.contract.Transfer(opts)
}

// Transact invokes the (paid) contract method with params as input values.
func (_BenchmarkStorage *BenchmarkStorageTransactorRaw) Transact(opts *bind.TransactOpts, method string, params ...interface{}) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.contract.Transact(opts, method, params...)
}

// IncrementSlots is a paid mutator transaction binding the contract method 0x2c36fca0.
//
// Solidity: function incrementSlots(uint256[] slotIds, uint256 delta) payable returns()
func (_BenchmarkStorage *BenchmarkStorageTransactor) IncrementSlots(opts *bind.TransactOpts, slotIds []*big.Int, delta *big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.contract.Transact(opts, "incrementSlots", slotIds, delta)
}

// IncrementSlots is a paid mutator transaction binding the contract method 0x2c36fca0.
//
// Solidity: function incrementSlots(uint256[] slotIds, uint256 delta) payable returns()
func (_BenchmarkStorage *BenchmarkStorageSession) IncrementSlots(slotIds []*big.Int, delta *big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.IncrementSlots(&_BenchmarkStorage.TransactOpts, slotIds, delta)
}

// IncrementSlots is a paid mutator transaction binding the contract method 0x2c36fca0.
//
// Solidity: function incrementSlots(uint256[] slotIds, uint256 delta) payable returns()
func (_BenchmarkStorage *BenchmarkStorageTransactorSession) IncrementSlots(slotIds []*big.Int, delta *big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.IncrementSlots(&_BenchmarkStorage.TransactOpts, slotIds, delta)
}

// ReadSlots is a paid mutator transaction binding the contract method 0x6e374254.
//
// Solidity: function readSlots(uint256[] slotIds) payable returns(uint256 sum)
func (_BenchmarkStorage *BenchmarkStorageTransactor) ReadSlots(opts *bind.TransactOpts, slotIds []*big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.contract.Transact(opts, "readSlots", slotIds)
}

// ReadSlots is a paid mutator transaction binding the contract method 0x6e374254.
//
// Solidity: function readSlots(uint256[] slotIds) payable returns(uint256 sum)
func (_BenchmarkStorage *BenchmarkStorageSession) ReadSlots(slotIds []*big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.ReadSlots(&_BenchmarkStorage.TransactOpts, slotIds)
}

// ReadSlots is a paid mutator transaction binding the contract method 0x6e374254.
//
// Solidity: function readSlots(uint256[] slotIds) payable returns(uint256 sum)
func (_BenchmarkStorage *BenchmarkStorageTransactorSession) ReadSlots(slotIds []*big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.ReadSlots(&_BenchmarkStorage.TransactOpts, slotIds)
}

// WriteSlots is a paid mutator transaction binding the contract method 0x79f2ffc6.
//
// Solidity: function writeSlots(uint256[] slotIds, uint256 value) payable returns()
func (_BenchmarkStorage *BenchmarkStorageTransactor) WriteSlots(opts *bind.TransactOpts, slotIds []*big.Int, value *big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.contract.Transact(opts, "writeSlots", slotIds, value)
}

// WriteSlots is a paid mutator transaction binding the contract method 0x79f2ffc6.
//
// Solidity: function writeSlots(uint256[] slotIds, uint256 value) payable returns()
func (_BenchmarkStorage *BenchmarkStorageSession) WriteSlots(slotIds []*big.Int, value *big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.WriteSlots(&_BenchmarkStorage.TransactOpts, slotIds, value)
}

// WriteSlots is a paid mutator transaction binding the contract method 0x79f2ffc6.
//
// Solidity: function writeSlots(uint256[] slotIds, uint256 value) payable returns()
func (_BenchmarkStorage *BenchmarkStorageTransactorSession) WriteSlots(slotIds []*big.Int, value *big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.WriteSlots(&_BenchmarkStorage.TransactOpts, slotIds, value)
}
